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
import java.util.concurrent.atomic.AtomicReference;
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.api.model.TopQueryRecord;
import org.apache.solr.common.SolrException;
import org.junit.Test;

public class GetTopQueriesTest extends SolrTestCase {

  private static GetTopQueries latencyOnly() {
    return new GetTopQueries(
        new QueryInsightsHandler.Recorders(
            new AtomicReference<>(
                new QueryInsightsState(
                    QueryInsightsSettings.fromSystemProperties(),
                    Map.of(QueryInsightsSettings.LATENCY, new TopQueriesRecorder(1, 60000))))),
        null);
  }

  @Test
  public void testDisabledType() {
    SolrException e =
        expectThrows(
            SolrException.class, () -> latencyOnly().getTopQueries("cpu", null, null, null));
    assertEquals(400, e.code());
    assertTrue(e.getMessage(), e.getMessage().contains(QueryInsightsSettings.LATENCY));
  }

  @Test
  public void testEmptyIsOk() {
    assertTrue(latencyOnly().getTopQueries(null, null, null, null).topQueries.isEmpty());
  }

  private static TopQueryRecord record(long timestamp, String node, long latencyMs) {
    TopQueryRecord r = new TopQueryRecord();
    r.timestamp = timestamp;
    r.node = node;
    r.latencyMs = latencyMs;
    return r;
  }

  @Test
  public void testMergeRanksAndBreaksTies() {
    long window = 60000;
    long start = TopQueriesRecorder.windowStart(1_700_000_000_000L, window);
    List<TopQueryRecord> merged =
        GetTopQueries.merge(
            List.of(
                record(start + 5, "b", 10),
                record(start + 5, "a", 10),
                record(start + 1, "c", 10),
                record(start + 9, "d", 50)),
            QueryInsightsSettings.LATENCY,
            10,
            window);
    assertEquals(List.of("d", "c", "a", "b"), merged.stream().map(r -> r.node).toList());
  }

  @Test
  public void testMergeKeepsSizePerWindow() {
    long window = 60000;
    long start = TopQueriesRecorder.windowStart(1_700_000_000_000L, window);
    List<TopQueryRecord> merged =
        GetTopQueries.merge(
            List.of(
                record(start, "a", 30),
                record(start, "b", 20),
                record(start, "c", 10),
                record(start + window, "d", 5),
                record(start + window, "e", 4),
                record(start + window, "f", 3)),
            QueryInsightsSettings.LATENCY,
            2,
            window);
    assertEquals(List.of("a", "b", "d", "e"), merged.stream().map(r -> r.node).toList());
  }
}
