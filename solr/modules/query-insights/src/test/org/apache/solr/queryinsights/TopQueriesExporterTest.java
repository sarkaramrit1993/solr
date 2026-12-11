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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import javax.xml.parsers.DocumentBuilderFactory;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.api.model.TopQueryRecord;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.SuppressForbidden;
import org.apache.solr.common.util.Utils;
import org.apache.solr.handler.component.SearchRequestInfo;
import org.apache.solr.request.SolrQueryRequestBase;
import org.apache.solr.util.ExternalPaths;
import org.apache.solr.util.LogListener;
import org.junit.Test;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.NodeList;

public class TopQueriesExporterTest extends SolrTestCase {
  private static final long MINUTE = TimeUnit.MINUTES.toMillis(1);
  private static final long DAY = TimeUnit.DAYS.toMillis(1);
  private static final long WINDOW = 5 * MINUTE;
  private static final long T0 = 1000 * DAY;

  private final AtomicLong clock = new AtomicLong(T0);
  private final TopQueriesExporter exporter = new TopQueriesExporter();

  private TopQueriesRecorder recorder(int size) {
    return new TopQueriesRecorder(
        size,
        WINDOW,
        clock::get,
        window -> exporter.export(QueryInsightsSettings.LATENCY, window),
        new LongAdder());
  }

  private void add(TopQueriesRecorder recorder, long value, long now, String params) {
    clock.set(now);
    TopQueryRecord record = new TopQueryRecord();
    record.params = params;
    record.latencyMs = value;
    recorder.record(value, TopQueriesRecorder.windowStart(now, WINDOW), record);
  }

  private static List<String> drain(LogListener listener) {
    List<String> lines = new ArrayList<>();
    for (String line = listener.pollMessage(); line != null; line = listener.pollMessage()) {
      lines.add(line);
    }
    return lines;
  }

  @Test
  public void testEachWindowExportsExactlyItsEntries() {
    try (LogListener listener = LogListener.info(TopQueriesExporter.LOGGER_NAME)) {
      TopQueriesRecorder recorder = recorder(3);
      for (int i = 0; i < 5; i++) {
        add(recorder, i, T0, "first" + i);
      }
      assertEquals(0, listener.getCount());
      for (int i = 0; i < 5; i++) {
        add(recorder, i, T0 + WINDOW, "second" + i);
      }
      List<String> lines = drain(listener);
      assertEquals(3, lines.size());
      assertTrue(lines.get(0), lines.get(0).contains("first4"));
      assertFalse(lines.get(0), lines.get(0).contains("\n"));
      for (int i = 0; i < 5; i++) {
        add(recorder, i, T0 + 2 * WINDOW, "third" + i);
      }
      lines = drain(listener);
      assertEquals(3, lines.size());
      assertTrue(lines.get(0), lines.get(0).contains("second4"));
    }
  }

  @Test
  public void testLineCarriesTypeAndWindowStart() {
    try (LogListener listener = LogListener.info(TopQueriesExporter.LOGGER_NAME)) {
      TopQueriesRecorder recorder = recorder(1);
      add(recorder, 7, T0, "q=1");
      recorder.topQueries(T0 + WINDOW);
      Map<?, ?> line = (Map<?, ?>) Utils.fromJSONString(listener.pollMessage());
      assertEquals("latency", line.get("type"));
      assertEquals(
          TopQueriesRecorder.windowStart(T0, WINDOW),
          ((Number) line.get("windowStart")).longValue());
      assertEquals("q=1", line.get("params"));
      assertEquals(7L, ((Number) line.get("latencyMs")).longValue());
      assertNull(listener.pollMessage());
    }
  }

  @Test
  public void testIdleGapStillExportsLastWindow() {
    try (LogListener listener = LogListener.info(TopQueriesExporter.LOGGER_NAME)) {
      TopQueriesRecorder recorder = recorder(2);
      add(recorder, 4, T0, "before-gap");
      recorder.topQueries(T0 + 7 * DAY);
      List<String> lines = drain(listener);
      assertEquals(1, lines.size());
      assertTrue(lines.get(0), lines.get(0).contains("before-gap"));
      recorder.topQueries(T0 + 8 * DAY);
      assertNull(listener.pollMessage());
    }
  }

  @Test
  public void testExportCurrentExportsEachEntryOnce() {
    try (LogListener listener = LogListener.info(TopQueriesExporter.LOGGER_NAME)) {
      TopQueriesRecorder recorder = recorder(3);
      add(recorder, 1, T0, "a");
      add(recorder, 2, T0, "b");
      recorder.exportCurrent();
      assertEquals(2, drain(listener).size());
      recorder.exportCurrent();
      assertNull(listener.pollMessage());
      recorder.topQueries(T0 + WINDOW);
      assertNull(listener.pollMessage());
    }
  }

  @Test
  public void testExportCurrentThenNewEntryExportsOnlyTheNewOne() {
    try (LogListener listener = LogListener.info(TopQueriesExporter.LOGGER_NAME)) {
      TopQueriesRecorder recorder = recorder(3);
      add(recorder, 1, T0, "old");
      recorder.exportCurrent();
      assertEquals(1, drain(listener).size());
      add(recorder, 2, T0, "new");
      recorder.topQueries(T0 + WINDOW);
      List<String> lines = drain(listener);
      assertEquals(1, lines.size());
      assertTrue(lines.get(0), lines.get(0).contains("new"));
    }
  }

  @Test
  public void testExportCurrentOnEmptyRecorderExportsNothing() {
    try (LogListener listener = LogListener.info(TopQueriesExporter.LOGGER_NAME)) {
      recorder(3).exportCurrent();
      assertNull(listener.pollMessage());
    }
  }

  @SuppressForbidden(reason = "Installs a failing log4j appender on the export logger")
  private static final class FailingAppender extends AbstractAppender {
    FailingAppender() {
      super("failing-export", null, null, false, Property.EMPTY_ARRAY);
      start();
    }

    @Override
    public void append(LogEvent event) {
      throw new IllegalStateException("appender is broken");
    }
  }

  @Test
  @SuppressForbidden(reason = "Installs a failing log4j appender on the export logger")
  public void testFailingAppenderDoesNotBreakRecording() {
    LoggerContext context = (LoggerContext) LogManager.getContext(false);
    Configuration config = context.getConfiguration();
    LoggerConfig loggerConfig = new LoggerConfig(TopQueriesExporter.LOGGER_NAME, Level.INFO, false);
    FailingAppender appender = new FailingAppender();
    loggerConfig.addAppender(appender, Level.INFO, null);
    config.addLogger(TopQueriesExporter.LOGGER_NAME, loggerConfig);
    context.updateLoggers();
    try (LogListener warnings = LogListener.warn(TopQueriesExporter.class)) {
      TopQueriesRecorder recorder = recorder(2);
      add(recorder, 3, T0, "survivor");
      add(recorder, 5, T0 + WINDOW, "next");
      LogEvent warn = warnings.getQueue().poll();
      assertNotNull(warn);
      assertNull(warn.getThrown());
      assertTrue(warn.getMessage().getFormattedMessage().contains("Exception"));
      assertFalse(warn.getMessage().getFormattedMessage().contains("broken"));
      List<TopQueryRecord> top = recorder.topQueries(T0 + WINDOW);
      assertEquals(2, top.size());
      assertEquals("next", top.get(0).params);
    } finally {
      config.removeLogger(TopQueriesExporter.LOGGER_NAME);
      context.updateLoggers();
      appender.stop();
    }
  }

  @Test
  public void testHiddenParamNeverReachesTheExportLine() {
    System.setProperty("solr.queryinsights.params.hidden", "secret");
    ModifiableSolrParams params = new ModifiableSolrParams();
    params.add("q", "visible");
    params.add("secret", "hunter2");
    SearchRequestInfo info =
        new SearchRequestInfo(
            "/select", "c1", "core1", null, null, 0L, 5, null, 1L, 0, null, null, false);
    TopQueryRecord record =
        new RecordBuilder(QueryInsightsSettings.fromSystemProperties(), "node1")
            .build(info, new SolrQueryRequestBase(null, params) {}, null, T0);
    try (LogListener listener = LogListener.info(TopQueriesExporter.LOGGER_NAME)) {
      TopQueriesRecorder recorder = recorder(1);
      clock.set(T0);
      recorder.record(5, TopQueriesRecorder.windowStart(T0, WINDOW), record);
      recorder.topQueries(T0 + WINDOW);
      List<String> lines = drain(listener);
      assertEquals(1, lines.size());
      assertTrue(lines.get(0), lines.get(0).contains("secret=--REDACTED--"));
      assertFalse(lines.get(0), lines.get(0).contains("hunter2"));
    }
  }

  @Test
  public void testServerConfigKeepsExportLinesOutOfTheMainLog() throws Exception {
    Document config =
        DocumentBuilderFactory.newInstance()
            .newDocumentBuilder()
            .parse(ExternalPaths.SOURCE_HOME.resolve("server/resources/log4j2.xml").toFile());
    Element logger = null;
    NodeList loggers = config.getElementsByTagName("AsyncLogger");
    for (int i = 0; i < loggers.getLength(); i++) {
      Element candidate = (Element) loggers.item(i);
      if (TopQueriesExporter.LOGGER_NAME.equals(candidate.getAttribute("name"))) {
        logger = candidate;
      }
    }
    assertNotNull("no logger for " + TopQueriesExporter.LOGGER_NAME, logger);
    assertEquals("false", logger.getAttribute("additivity"));
    assertEquals(1, logger.getElementsByTagName("AppenderRef").getLength());
    String appender =
        ((Element) logger.getElementsByTagName("AppenderRef").item(0)).getAttribute("ref");
    NodeList appenders = config.getElementsByTagName("RollingRandomAccessFile");
    boolean declared = false;
    for (int i = 0; i < appenders.getLength(); i++) {
      declared |= appender.equals(((Element) appenders.item(i)).getAttribute("name"));
    }
    assertTrue(appender, declared);
    assertNotEquals("MainLogFile", appender);
  }

  @Test
  public void testRecordedCountsOnlyRankedEntries() {
    LongAdder recorded = new LongAdder();
    TopQueriesRecorder recorder =
        new TopQueriesRecorder(1, WINDOW, clock::get, window -> {}, recorded);
    add(recorder, 5, T0, "a");
    add(recorder, 1, T0, "dropped");
    add(recorder, 9, T0, "b");
    assertEquals(2, recorded.sum());
    assertEquals(9, recorder.windowMax(T0));
    assertEquals(0, recorder.windowMax(T0 + WINDOW));
  }
}
