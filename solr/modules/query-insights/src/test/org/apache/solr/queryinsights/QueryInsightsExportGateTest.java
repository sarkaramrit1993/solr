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
import java.util.List;
import java.util.Map;
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.api.model.TopQueryRecord;
import org.apache.solr.util.EmbeddedSolrServerTestRule;
import org.apache.solr.util.LogListener;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;

/** The export logger stays silent, and so keeps query params out of solr.log, unless enabled. */
public class QueryInsightsExportGateTest extends SolrTestCase {
  @ClassRule
  public static EmbeddedSolrServerTestRule solrTestRule = new EmbeddedSolrServerTestRule();

  @BeforeClass
  public static void beforeClass() {
    solrTestRule.startSolr();
  }

  private static void recordAndRotate(QueryInsightsPlugin plugin, String params) {
    TopQueriesRecorder recorder = plugin.recorders().get(QueryInsightsSettings.LATENCY);
    long now = TopQueriesRecorder.nowMs();
    TopQueryRecord record = new TopQueryRecord();
    record.latencyMs = 5;
    record.params = params;
    record.timestamp = now;
    recorder.record(5, TopQueriesRecorder.windowStart(now, recorder.windowMs()), record);
    recorder.topQueries(now + 2 * recorder.windowMs());
  }

  @Test
  public void testExportsNothingUntilEnabled() throws Exception {
    QueryInsightsPlugin plugin = new QueryInsightsPlugin();
    plugin.init(solrTestRule.getCoreContainer());
    try (LogListener export = LogListener.info(TopQueriesExporter.LOGGER_NAME)) {
      recordAndRotate(plugin, "q=disabled-secret");
      assertNull(export.pollMessage());

      // a new size gives fresh recorders, so each step rotates a window of its own
      for (boolean enabled : List.of(true, false)) {
        plugin.onChange(
            Map.of(
                "ext.queryInsights.export.log.enabled",
                String.valueOf(enabled),
                "ext.queryInsights.latency.size",
                enabled ? "4" : "5"));
        recordAndRotate(plugin, "q=enabled-" + enabled);
        if (enabled) {
          assertEquals(1, export.getCount());
          assertTrue(export.pollMessage().contains("q=enabled-true"));
        } else {
          assertNull(export.pollMessage());
        }
      }
    } finally {
      plugin.close();
    }
  }

  @Test
  public void testCloseExportsCurrentWindowOnlyWhenEnabled() throws Exception {
    QueryInsightsPlugin disabled = started();
    try (LogListener export = LogListener.info(TopQueriesExporter.LOGGER_NAME)) {
      record(disabled, "q=closed-disabled-secret");
      disabled.close();
      assertNull(export.pollMessage());

      QueryInsightsPlugin enabled = started();
      enabled.onChange(Map.of("ext.queryInsights.export.log.enabled", "true"));
      record(enabled, "q=closed-enabled");
      enabled.close();
      assertEquals(1, export.getCount());
      assertTrue(export.pollMessage().contains("q=closed-enabled"));
    }
  }

  @Test
  public void testCloseWithoutStartExportsAndWritesNothing() throws Exception {
    System.setProperty("solr.queryinsights.snapshot.enabled", "true");
    QueryInsightsPlugin plugin = new QueryInsightsPlugin();
    plugin.init(solrTestRule.getCoreContainer());
    Path snapshot = TopQueriesSnapshot.path(solrTestRule.getCoreContainer());
    try (LogListener export = LogListener.info(TopQueriesExporter.LOGGER_NAME)) {
      plugin.onChange(Map.of("ext.queryInsights.export.log.enabled", "true"));
      record(plugin, "q=never-started");
      plugin.close();
      assertNull(export.pollMessage());
      assertFalse(Files.exists(snapshot));
    }
  }

  private static QueryInsightsPlugin started() {
    QueryInsightsPlugin plugin = new QueryInsightsPlugin();
    plugin.init(solrTestRule.getCoreContainer());
    plugin
        .listeners()
        .forEach(solrTestRule.getCoreContainer().getSearchRequestListenerManager()::add);
    return plugin;
  }

  @Test
  public void testReplacedRecorderExportsItsOpenWindow() throws Exception {
    QueryInsightsPlugin plugin = new QueryInsightsPlugin();
    plugin.init(solrTestRule.getCoreContainer());
    try (LogListener export = LogListener.info(TopQueriesExporter.LOGGER_NAME)) {
      plugin.onChange(Map.of("ext.queryInsights.export.log.enabled", "true"));
      record(plugin, "q=replaced-open-window");
      assertNull(export.pollMessage());
      plugin.onChange(
          Map.of(
              "ext.queryInsights.export.log.enabled",
              "true",
              "ext.queryInsights.latency.size",
              "4"));
      assertEquals(1, export.getCount());
      assertTrue(export.pollMessage().contains("q=replaced-open-window"));
    } finally {
      plugin.close();
    }
  }

  @Test
  public void testRedactionChangeDoesNotExportDroppedEntries() throws Exception {
    QueryInsightsPlugin plugin = new QueryInsightsPlugin();
    plugin.init(solrTestRule.getCoreContainer());
    try (LogListener export = LogListener.info(TopQueriesExporter.LOGGER_NAME)) {
      plugin.onChange(Map.of("ext.queryInsights.export.log.enabled", "true"));
      record(plugin, "q=hidden-later-secret");
      plugin.onChange(
          Map.of(
              "ext.queryInsights.export.log.enabled",
              "true",
              "ext.queryInsights.params.hidden",
              "q"));
      assertNull(export.pollMessage());
    } finally {
      plugin.close();
    }
  }

  private static void record(QueryInsightsPlugin plugin, String params) {
    TopQueriesRecorder recorder = plugin.recorders().get(QueryInsightsSettings.LATENCY);
    long now = TopQueriesRecorder.nowMs();
    TopQueryRecord record = new TopQueryRecord();
    record.latencyMs = 5;
    record.params = params;
    record.timestamp = now;
    recorder.record(5, TopQueriesRecorder.windowStart(now, recorder.windowMs()), record);
  }
}
