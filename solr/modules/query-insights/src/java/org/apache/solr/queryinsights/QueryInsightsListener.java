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
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.LongSupplier;
import org.apache.solr.client.api.model.TopQueryRecord;
import org.apache.solr.handler.component.ResponseBuilder;
import org.apache.solr.handler.component.SearchRequestInfo;
import org.apache.solr.handler.component.SearchRequestListener;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.response.SolrQueryResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

final class QueryInsightsListener implements SearchRequestListener {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  static final long FAILURE_WARN_INTERVAL_MS = 60_000;

  @FunctionalInterface
  interface RecordFactory {
    TopQueryRecord create(
        SearchRequestInfo info, SolrQueryRequest req, ResponseBuilder rb, long nowMs);
  }

  private final QueryInsightsSettings settings;
  private final RecordFactory recordFactory;
  private final LongSupplier clock;
  private final TopQueriesRecorder latency;
  private final TopQueriesRecorder cpu;
  private final LongAdder failures = new LongAdder();
  private final AtomicLong lastWarnMs;

  QueryInsightsListener(
      QueryInsightsSettings settings,
      RecordFactory recordFactory,
      Map<String, TopQueriesRecorder> recorders,
      LongSupplier clock) {
    this.settings = settings;
    this.recordFactory = recordFactory;
    this.clock = clock;
    this.latency = recorders.get(QueryInsightsSettings.LATENCY);
    this.cpu = recorders.get(QueryInsightsSettings.CPU);
    this.lastWarnMs = new AtomicLong(clock.getAsLong() - FAILURE_WARN_INTERVAL_MS);
  }

  @Override
  public Object capture(
      SearchRequestInfo info, SolrQueryRequest req, SolrQueryResponse rsp, ResponseBuilder rb) {
    try {
      if (!settings.excludedCollections().isEmpty()
          && settings.excludedCollections().contains(RecordBuilder.collection(info))) {
        return null;
      }
      long now = clock.getAsLong();
      boolean latencyQualifies = latency != null && latency.wouldQualify(info.qTimeMs(), now);
      boolean cpuQualifies =
          cpu != null && info.cpuTimeMs() != null && cpu.wouldQualify(info.cpuTimeMs(), now);
      if (!latencyQualifies && !cpuQualifies) {
        return null;
      }
      return recordFactory.create(info, req, rb, now);
    } catch (Throwable t) {
      failures.increment();
      long last = lastWarnMs.get();
      long now = clock.getAsLong();
      long elapsed = now - last;
      if ((elapsed >= FAILURE_WARN_INTERVAL_MS || elapsed < 0)
          && lastWarnMs.compareAndSet(last, now)) {
        log.warn(
            "Query Insights could not capture a search: {}, {} not captured so far",
            t.getClass().getName(),
            failures.sum());
      }
      return null;
    }
  }

  @Override
  public void onRequestEnd(SearchRequestInfo info, Object captured) {
    if (!(captured instanceof TopQueryRecord record)) {
      return;
    }
    if (latency != null) {
      latency.record(record.latencyMs, windowStart(latency, record), record);
    }
    if (cpu != null && record.cpuTimeMs != null) {
      cpu.record(record.cpuTimeMs, windowStart(cpu, record), record);
    }
  }

  private static long windowStart(TopQueriesRecorder recorder, TopQueryRecord record) {
    return TopQueriesRecorder.windowStart(record.timestamp, recorder.windowMs());
  }
}
