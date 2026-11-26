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

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import java.lang.invoke.MethodHandles;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.Collectors;
import org.apache.solr.common.cloud.ClusterPropertiesListener;
import org.apache.solr.common.util.EnvUtils;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.core.QueryInsightsLoader;
import org.apache.solr.handler.RequestHandlerBase;
import org.apache.solr.handler.component.SearchRequestListener;
import org.apache.solr.metrics.SolrMetricManager;
import org.apache.solr.metrics.SolrMetricsContext;
import org.apache.solr.util.ThreadCpuTimer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Entry point of the query-insights module, loaded by {@link QueryInsightsLoader}.
 *
 * @lucene.experimental
 */
public class QueryInsightsPlugin implements QueryInsightsLoader.Plugin, ClusterPropertiesListener {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());
  private static final String CLUSTER_PROP_PREFIX = "ext.queryInsights.";
  private static final AttributeKey<String> TYPE_ATTR = AttributeKey.stringKey("type");

  private CoreContainer cc;
  private boolean snapshotEnabled;
  private final AtomicReference<QueryInsightsState> state = new AtomicReference<>();
  private Map<String, String> lastClusterProps = Map.of();
  private List<SearchRequestListener> listeners = List.of();
  private Map<String, RequestHandlerBase> containerHandlers = Map.of();
  private final TopQueriesExporter exporter = new TopQueriesExporter();
  private final Map<String, LongAdder> recorded = new ConcurrentHashMap<>();
  private SolrMetricsContext metricsContext;

  @Override
  public void init(CoreContainer cc) {
    this.cc = cc;
    QueryInsightsSettings systemSettings = QueryInsightsSettings.fromSystemProperties();
    QueryInsightsSettings settings = systemSettings;
    if (cc.isZooKeeperAware()) {
      Map<String, String> clusterProps =
          clusterProps(cc.getZkController().getZkStateReader().getClusterProperties());
      lastClusterProps = clusterProps;
      warnUnknownKeys(Map.of(), clusterProps);
      try {
        settings = QueryInsightsSettings.resolve(clusterProps);
      } catch (IllegalArgumentException e) {
        log.warn("Query Insights ignores the invalid cluster properties", e);
      }
    }
    state.set(new QueryInsightsState(settings, newRecorders(settings, Map.of())));
    snapshotEnabled = systemSettings.snapshotEnabled();
    if (snapshotEnabled) {
      TopQueriesSnapshot.restore(
          TopQueriesSnapshot.path(cc),
          state.get().recorders(),
          state.get().settings(),
          TopQueriesRecorder::nowMs);
    }
    if (state.get().recorders().containsKey(QueryInsightsSettings.CPU)
        && !EnvUtils.getPropertyAsBool(ThreadCpuTimer.ENABLE_CPU_TIME, false)) {
      log.info(
          "Query Insights CPU ranking stays empty unless {}=true", ThreadCpuTimer.ENABLE_CPU_TIME);
    }
    String nodeName = cc.isZooKeeperAware() ? cc.getZkController().getNodeName() : null;
    listeners =
        List.of(
            new QueryInsightsListener(
                state,
                (info, req, rb, now) ->
                    new RecordBuilder(state.get().settings(), nodeName).build(info, req, rb, now),
                TopQueriesRecorder::nowMs));
    containerHandlers = Map.of(QueryInsightsHandler.PATH, new QueryInsightsHandler(state));
    if (cc.isZooKeeperAware()) {
      cc.getZkController().getZkStateReader().registerClusterPropertiesListener(this);
    }
    registerMetrics();
  }

  private void registerMetrics() {
    metricsContext = new SolrMetricsContext(cc.getMetricManager(), SolrMetricManager.NODE_REGISTRY);
    metricsContext.observableLongCounter(
        "solr.queryinsights.recorded",
        "Searches that entered a top queries ranking, by ranking type",
        measurement ->
            recorded.forEach(
                (type, count) -> measurement.record(count.sum(), Attributes.of(TYPE_ATTR, type))));
    metricsContext.observableLongGauge(
        "solr.queryinsights.window.max",
        "Largest value in the current window, in milliseconds, by ranking type",
        measurement -> {
          long now = TopQueriesRecorder.nowMs();
          state
              .get()
              .recorders()
              .forEach(
                  (type, recorder) ->
                      measurement.record(recorder.windowMax(now), Attributes.of(TYPE_ATTR, type)));
        });
  }

  private Map<String, TopQueriesRecorder> newRecorders(
      QueryInsightsSettings settings, Map<String, TopQueriesRecorder> existing) {
    Map<String, TopQueriesRecorder> recorders = new LinkedHashMap<>();
    settings
        .metrics()
        .forEach(
            (type, metric) -> {
              if (!metric.enabled()) {
                return;
              }
              TopQueriesRecorder kept = existing.get(type);
              boolean unchanged =
                  kept != null
                      && kept.size() == metric.size()
                      && kept.windowMs() == metric.windowMs();
              recorders.put(type, unchanged ? kept : newRecorder(type, metric));
            });
    return recorders;
  }

  private TopQueriesRecorder newRecorder(String type, QueryInsightsSettings.MetricSettings metric) {
    return new TopQueriesRecorder(
        metric.size(),
        metric.windowMs(),
        TopQueriesRecorder::nowMs,
        window -> {
          if (state.get().settings().exportLogEnabled()) {
            exporter.export(type, window);
          }
        },
        recorded.computeIfAbsent(type, key -> new LongAdder()));
  }

  private static Map<String, String> clusterProps(Map<String, Object> properties) {
    Map<String, String> clusterProps = new TreeMap<>();
    properties.forEach(
        (key, value) -> {
          if (key.startsWith(CLUSTER_PROP_PREFIX)) {
            clusterProps.put(
                key.substring(CLUSTER_PROP_PREFIX.length()),
                value instanceof Collection<?> items
                    ? items.stream().map(String::valueOf).collect(Collectors.joining(","))
                    : String.valueOf(value));
          }
        });
    return clusterProps;
  }

  @Override
  public synchronized boolean onChange(Map<String, Object> properties) {
    Map<String, String> clusterProps = clusterProps(properties);
    if (clusterProps.equals(lastClusterProps)) {
      return false;
    }
    Map<String, String> previous = lastClusterProps;
    lastClusterProps = clusterProps;
    try {
      QueryInsightsSettings settings = QueryInsightsSettings.resolve(clusterProps);
      QueryInsightsState current = state.get();
      // Redaction and exclusion apply when a query is captured, so entries retained under the old
      // rules are dropped rather than served with their old redaction.
      boolean redactionChanged = redactionChanged(current.settings(), settings);
      Map<String, TopQueriesRecorder> kept = redactionChanged ? Map.of() : current.recorders();
      Map<String, TopQueriesRecorder> recorders = newRecorders(settings, kept);
      if (!redactionChanged && current.settings().exportLogEnabled()) {
        current
            .recorders()
            .forEach(
                (type, recorder) -> {
                  if (recorders.get(type) != recorder) {
                    recorder.exportCurrent();
                  }
                });
      }
      state.set(new QueryInsightsState(settings, recorders));
      warnUnknownKeys(previous, clusterProps);
    } catch (IllegalArgumentException e) {
      log.warn("Query Insights ignores the invalid cluster properties", e);
    }
    return false;
  }

  private static void warnUnknownKeys(Map<String, String> previous, Map<String, String> current) {
    List<String> unknown =
        current.entrySet().stream()
            .filter(e -> !QueryInsightsSettings.isKnownKey(e.getKey()))
            .filter(e -> !e.getValue().equals(previous.get(e.getKey())))
            .map(e -> CLUSTER_PROP_PREFIX + e.getKey())
            .toList();
    if (!unknown.isEmpty()) {
      log.warn("Query Insights ignores unknown cluster properties {}", unknown);
    }
  }

  Map<String, TopQueriesRecorder> recorders() {
    return state.get().recorders();
  }

  private static boolean redactionChanged(QueryInsightsSettings from, QueryInsightsSettings to) {
    return from.maxParamsLength() != to.maxParamsLength()
        || !from.hiddenParams().equals(to.hiddenParams())
        || !from.excludedCollections().equals(to.excludedCollections());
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
      if (cc.isZooKeeperAware()) {
        cc.getZkController().getZkStateReader().removeClusterPropertiesListener(this);
      }
      boolean started = false;
      for (SearchRequestListener listener : listeners) {
        started |= cc.getSearchRequestListenerManager().remove(listener);
      }
      QueryInsightsState current = state.get();
      if (started && current != null && current.settings().exportLogEnabled()) {
        current.recorders().values().forEach(TopQueriesRecorder::exportCurrent);
      }
      if (started && current != null && snapshotEnabled) {
        try {
          TopQueriesSnapshot.write(
              TopQueriesSnapshot.path(cc), current.recorders(), current.settings());
        } catch (RuntimeException e) {
          log.warn(
              "Query Insights could not write its restart snapshot: {}", e.getClass().getName());
        }
      }
      if (metricsContext != null) {
        metricsContext.close();
      }
    }
  }
}
