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
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.api.model.TopQueryRecord;
import org.apache.solr.common.util.ExecutorUtil;
import org.apache.solr.common.util.SolrNamedThreadFactory;
import org.junit.Test;

public class TopQueriesRecorderTest extends SolrTestCase {
  private static final long MINUTE = TimeUnit.MINUTES.toMillis(1);
  private static final long HOUR = TimeUnit.HOURS.toMillis(1);
  private static final long DAY = TimeUnit.DAYS.toMillis(1);
  private static final long WINDOW = 5 * MINUTE;
  private static final long T0 = 1000 * DAY;

  private final AtomicLong clock = new AtomicLong(T0);

  private void add(TopQueriesRecorder recorder, long value, long now, String params) {
    clock.set(now);
    recorder.record(value, TopQueriesRecorder.windowStart(now, WINDOW), record(params));
  }

  private static TopQueryRecord record(String params) {
    TopQueryRecord record = new TopQueryRecord();
    record.params = params;
    return record;
  }

  private static List<String> params(List<TopQueryRecord> records) {
    return records.stream().map(r -> r.params).toList();
  }

  @Test
  public void testKeepsTopNSortedDescending() {
    TopQueriesRecorder recorder = new TopQueriesRecorder(3, WINDOW, clock::get);
    long[] values = {5, 1, 9, 3, 7};
    for (long v : values) {
      add(recorder, v, T0, "v" + v);
    }
    assertEquals(List.of("v9", "v7", "v5"), params(recorder.topQueries(T0)));
  }

  @Test
  public void testWouldQualifyBelowThreshold() {
    TopQueriesRecorder recorder = new TopQueriesRecorder(2, WINDOW, clock::get);
    add(recorder, 10, T0, "a");
    assertTrue(recorder.wouldQualify(1, T0));
    add(recorder, 20, T0, "b");
    assertFalse(recorder.wouldQualify(10, T0));
    assertFalse(recorder.wouldQualify(5, T0));
    assertTrue(recorder.wouldQualify(11, T0));
    assertTrue(recorder.wouldQualify(5, T0 + WINDOW));
  }

  @Test
  public void testStaleWindowDropped() {
    TopQueriesRecorder recorder = new TopQueriesRecorder(2, WINDOW, clock::get);
    long staleWindow = TopQueriesRecorder.windowStart(T0, WINDOW);
    clock.set(T0 + WINDOW);
    recorder.record(10, staleWindow, record("stale"));
    assertEquals(List.of(), params(recorder.topQueries(T0 + WINDOW)));
    add(recorder, 1, T0 + WINDOW, "fresh");
    assertEquals(List.of("fresh"), params(recorder.topQueries(T0 + WINDOW)));
  }

  @Test
  public void testTiesKeepEarlierRecord() {
    TopQueriesRecorder recorder = new TopQueriesRecorder(2, WINDOW, clock::get);
    add(recorder, 10, T0, "first");
    add(recorder, 10, T0, "second");
    add(recorder, 10, T0, "third");
    assertEquals(List.of("first", "second"), params(recorder.topQueries(T0)));
  }

  @Test
  public void testWindowStartAlignment() {
    long t = T0 + 7 * HOUR + 13 * MINUTE + 1234;
    assertEquals(T0 + 7 * HOUR + 10 * MINUTE, TopQueriesRecorder.windowStart(t, 5 * MINUTE));
    assertEquals(T0 + 7 * HOUR, TopQueriesRecorder.windowStart(t, 30 * MINUTE));
    assertEquals(T0 + 7 * HOUR, TopQueriesRecorder.windowStart(t, HOUR));
    assertEquals(T0 + 5 * HOUR, TopQueriesRecorder.windowStart(t, 5 * HOUR));
    assertEquals(T0, TopQueriesRecorder.windowStart(t, 24 * HOUR));
    assertEquals(
        T0 + 20 * HOUR, TopQueriesRecorder.windowStart(T0 + 23 * HOUR + 59 * MINUTE, 5 * HOUR));
    assertEquals(T0 + DAY, TopQueriesRecorder.windowStart(T0 + DAY + MINUTE, 5 * HOUR));
  }

  @Test
  public void testRotationKeepsPreviousWindow() {
    TopQueriesRecorder recorder = new TopQueriesRecorder(2, WINDOW, clock::get);
    add(recorder, 10, T0, "old");
    add(recorder, 5, T0 + WINDOW, "new");
    assertEquals(List.of("old", "new"), params(recorder.topQueries(T0 + WINDOW)));
    assertEquals(List.of("new"), params(recorder.topQueries(T0 + 2 * WINDOW)));
  }

  @Test
  public void testWindowEndsAtDayBoundary() {
    long window = 5 * HOUR;
    TopQueriesRecorder recorder = new TopQueriesRecorder(2, window, clock::get);
    long lastOfDay = T0 + 20 * HOUR;
    clock.set(lastOfDay);
    recorder.record(10, TopQueriesRecorder.windowStart(lastOfDay, window), record("old"));
    clock.set(T0 + DAY);
    recorder.record(5, TopQueriesRecorder.windowStart(T0 + DAY, window), record("new"));
    assertEquals(List.of("old", "new"), params(recorder.topQueries(T0 + DAY)));
  }

  @Test
  public void testIdleGapDropsPreviousWindow() {
    TopQueriesRecorder recorder = new TopQueriesRecorder(2, WINDOW, clock::get);
    add(recorder, 10, T0, "old");
    assertEquals(List.of(), params(recorder.topQueries(T0 + 2 * WINDOW)));
    add(recorder, 1, T0 + 3 * WINDOW, "new");
    assertEquals(List.of("new"), params(recorder.topQueries(T0 + 3 * WINDOW)));
  }

  @Test
  public void testRotationResetsThreshold() {
    TopQueriesRecorder recorder = new TopQueriesRecorder(1, WINDOW, clock::get);
    add(recorder, 100, T0, "big");
    add(recorder, 1, T0 + WINDOW, "small");
    assertEquals(List.of("big", "small"), params(recorder.topQueries(T0 + WINDOW)));
  }

  @Test
  public void testClockStepBackMovesToEarlierWindow() {
    TopQueriesRecorder recorder = new TopQueriesRecorder(2, WINDOW, clock::get);
    add(recorder, 1, T0 + WINDOW, "later");
    add(recorder, 5, T0 + WINDOW - MINUTE, "earlier");
    assertEquals(List.of("earlier"), params(recorder.topQueries(T0 + WINDOW - MINUTE)));
  }

  @Test
  public void testConcurrentInserts() throws Exception {
    int threads = 8;
    int perThread = 1000;
    int topN = 10;
    TopQueriesRecorder recorder = new TopQueriesRecorder(topN, WINDOW, clock::get);
    ExecutorService executor =
        ExecutorUtil.newMDCAwareFixedThreadPool(
            threads, new SolrNamedThreadFactory("TopQueriesRecorderTest"));
    try {
      List<Future<?>> futures = new ArrayList<>();
      for (int i = 0; i < threads; i++) {
        int offset = i;
        futures.add(
            executor.submit(
                () -> {
                  for (int j = 0; j < perThread; j++) {
                    long v = (long) j * threads + offset;
                    add(recorder, v, T0, Long.toString(v));
                  }
                }));
      }
      for (Future<?> future : futures) {
        future.get();
      }
    } finally {
      ExecutorUtil.shutdownAndAwaitTermination(executor);
    }
    List<String> expected = new ArrayList<>();
    long max = (long) threads * perThread - 1;
    for (long v = max; v > max - topN; v--) {
      expected.add(Long.toString(v));
    }
    assertEquals(expected, params(recorder.topQueries(T0)));
  }
}
