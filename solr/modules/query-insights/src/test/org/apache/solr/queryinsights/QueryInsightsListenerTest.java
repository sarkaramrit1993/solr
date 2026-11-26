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

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.api.model.TopQueryRecord;
import org.apache.solr.common.util.SuppressForbidden;
import org.apache.solr.handler.component.SearchRequestInfo;
import org.apache.solr.util.LogListener;
import org.junit.Test;

public class QueryInsightsListenerTest extends SolrTestCase {
  private static final long MINUTE = TimeUnit.MINUTES.toMillis(1);
  private static final long WINDOW = 5 * MINUTE;
  private static final long T0 = 1000 * TimeUnit.DAYS.toMillis(1);

  private final AtomicLong clock = new AtomicLong(T0);
  private final AtomicInteger built = new AtomicInteger();

  private static SearchRequestInfo info(long qTimeMs, Long cpuTimeMs) {
    return new SearchRequestInfo(
        "/select",
        "c1",
        "c1_shard1_replica_n1",
        null,
        null,
        0L,
        qTimeMs,
        cpuTimeMs,
        1L,
        0,
        null,
        null,
        false);
  }

  private QueryInsightsListener listener(Map<String, TopQueriesRecorder> recorders) {
    return new QueryInsightsListener(
        state(recorders),
        (info, req, rb, now) -> {
          built.incrementAndGet();
          TopQueryRecord record = new TopQueryRecord();
          record.timestamp = now;
          record.latencyMs = info.qTimeMs();
          record.cpuTimeMs = info.cpuTimeMs();
          return record;
        },
        clock::get);
  }

  private static AtomicReference<QueryInsightsState> state(
      Map<String, TopQueriesRecorder> recorders) {
    return new AtomicReference<>(
        new QueryInsightsState(QueryInsightsSettings.fromSystemProperties(), recorders));
  }

  private TopQueriesRecorder recorder(int size) {
    return new TopQueriesRecorder(size, WINDOW, clock::get);
  }

  private void fill(QueryInsightsListener listener, long qTimeMs, int count) {
    for (int i = 0; i < count; i++) {
      SearchRequestInfo info = info(qTimeMs, null);
      listener.onRequestEnd(info, listener.capture(info, null, null, null));
    }
  }

  @Test
  public void testCaptureSkipsNonQualifying() {
    TopQueriesRecorder latency = recorder(2);
    QueryInsightsListener listener = listener(Map.of(QueryInsightsSettings.LATENCY, latency));
    fill(listener, 100, 2);
    built.set(0);
    assertNull(listener.capture(info(5, null), null, null, null));
    assertEquals(0, built.get());
  }

  @Test
  public void testCaptureAfterBoundaryQualifies() {
    TopQueriesRecorder latency = recorder(2);
    QueryInsightsListener listener = listener(Map.of(QueryInsightsSettings.LATENCY, latency));
    fill(listener, 100, 2);
    built.set(0);
    clock.set(T0 + WINDOW);
    assertNotNull(listener.capture(info(5, null), null, null, null));
    assertEquals(1, built.get());
  }

  @Test
  public void testRotationBetweenCaptureAndDelivery() {
    TopQueriesRecorder latency = recorder(2);
    QueryInsightsListener listener = listener(Map.of(QueryInsightsSettings.LATENCY, latency));
    SearchRequestInfo late = info(50, null);
    Object captured = listener.capture(late, null, null, null);
    assertNotNull(captured);
    clock.set(T0 + WINDOW);
    listener.onRequestEnd(late, captured);
    assertEquals(List.of(), latency.topQueries(T0 + WINDOW));
    SearchRequestInfo fresh = info(7, null);
    listener.onRequestEnd(fresh, listener.capture(fresh, null, null, null));
    assertEquals(1, latency.topQueries(T0 + WINDOW).size());
  }

  @Test
  public void testRecordCapturedBeforeASwapIsNotDeliveredToTheNewRecorders() {
    AtomicReference<QueryInsightsState> state =
        state(Map.of(QueryInsightsSettings.LATENCY, recorder(2)));
    QueryInsightsListener listener =
        new QueryInsightsListener(
            state,
            (info, req, rb, now) -> {
              TopQueryRecord record = new TopQueryRecord();
              record.timestamp = now;
              record.latencyMs = info.qTimeMs();
              return record;
            },
            clock::get);
    SearchRequestInfo info = info(50, null);
    Object captured = listener.capture(info, null, null, null);
    assertNotNull(captured);
    TopQueriesRecorder replacement = recorder(2);
    state.set(
        new QueryInsightsState(
            QueryInsightsSettings.resolve(Map.of("params.hidden", "q")),
            Map.of(QueryInsightsSettings.LATENCY, replacement)));
    listener.onRequestEnd(info, captured);
    assertEquals(List.of(), replacement.topQueries(T0));
  }

  @Test
  public void testSharedRecord() {
    TopQueriesRecorder latency = recorder(1);
    TopQueriesRecorder cpu = recorder(1);
    QueryInsightsListener listener =
        listener(Map.of(QueryInsightsSettings.LATENCY, latency, QueryInsightsSettings.CPU, cpu));
    SearchRequestInfo info = info(42, 7L);
    listener.onRequestEnd(info, listener.capture(info, null, null, null));
    List<TopQueryRecord> fromLatency = latency.topQueries(T0);
    List<TopQueryRecord> fromCpu = cpu.topQueries(T0);
    assertEquals(1, fromLatency.size());
    assertSame(fromLatency.get(0), fromCpu.get(0));
    assertEquals(1, built.get());
  }

  @Test
  public void testBuilderFailureIsSwallowed() {
    assertFailureIsSwallowed(new IllegalStateException("q=secret"));
  }

  @Test
  public void testBuilderErrorIsSwallowed() {
    assertFailureIsSwallowed(new StackOverflowError("q=secret"));
  }

  @Test
  public void testCaptureFailureWarningIsRateLimited() {
    QueryInsightsListener listener =
        new QueryInsightsListener(
            state(Map.of(QueryInsightsSettings.LATENCY, recorder(1))),
            (info, req, rb, now) -> {
              throw new IllegalStateException();
            },
            clock::get);
    try (LogListener warnings = LogListener.warn(QueryInsightsListener.class)) {
      for (int i = 0; i < 10; i++) {
        assertNull(listener.capture(info(1, null), null, null, null));
      }
      assertTrue(warnings.pollMessage().contains(", 1 not captured so far"));
      assertNull(warnings.getQueue().poll());

      clock.addAndGet(QueryInsightsListener.FAILURE_WARN_INTERVAL_MS - 1);
      assertNull(listener.capture(info(1, null), null, null, null));
      assertNull(warnings.getQueue().poll());

      clock.addAndGet(1);
      assertNull(listener.capture(info(1, null), null, null, null));
      assertTrue(warnings.pollMessage().contains(", 12 not captured so far"));

      clock.addAndGet(-WINDOW);
      assertNull(listener.capture(info(1, null), null, null, null));
      assertTrue(warnings.pollMessage().contains(", 13 not captured so far"));
      assertNull(warnings.getQueue().poll());
    }
  }

  @SuppressForbidden(reason = "inspects the log4j event for a logged throwable")
  private void assertFailureIsSwallowed(Throwable failure) {
    QueryInsightsListener listener =
        new QueryInsightsListener(
            state(Map.of(QueryInsightsSettings.LATENCY, recorder(1))),
            (info, req, rb, now) -> {
              if (failure instanceof Error error) {
                throw error;
              }
              throw (RuntimeException) failure;
            },
            clock::get);
    try (LogListener warnings = LogListener.warn(QueryInsightsListener.class)) {
      assertNull(listener.capture(info(1, null), null, null, null));
      LogEvent event = warnings.getQueue().poll();
      assertNotNull(event);
      assertNull(event.getThrown());
      String message = event.getMessage().getFormattedMessage();
      assertTrue(message, message.contains(failure.getClass().getName()));
      assertFalse(message, message.contains("secret"));
      assertNull(warnings.getQueue().poll());
    }
  }
}
