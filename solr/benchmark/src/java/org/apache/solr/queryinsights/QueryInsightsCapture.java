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
import java.util.StringJoiner;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.KnnFloatVectorQuery;
import org.apache.lucene.search.TermQuery;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.handler.component.ResponseBuilder;
import org.apache.solr.handler.component.SearchRequestInfo;
import org.apache.solr.request.SolrQueryRequestBase;
import org.apache.solr.response.SolrQueryResponse;
import org.noggit.ObjectBuilder;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

/**
 * Measures {@link QueryInsightsListener#capture} on the search thread with {@code params.hidden}
 * set and a JSON request body, for a search that is recorded and one that is not.
 */
@Fork(value = 2)
@Warmup(time = 2, iterations = 5)
@Measurement(time = 2, iterations = 5)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
public class QueryInsightsCapture {

  private static final long NOW = TimeUnit.DAYS.toMillis(20000);
  private static final int DIMENSIONS = 768;

  @State(Scope.Thread)
  public static class CaptureState {

    @Param({"false", "true"})
    boolean recorded;

    @Param({"json2k", "vector768"})
    String body;

    QueryInsightsListener listener;
    SearchRequestInfo info;
    SolrQueryRequestBase req;
    ResponseBuilder rb;

    @Setup
    public void setup() throws Exception {
      QueryInsightsSettings settings =
          QueryInsightsSettings.resolve(Map.of("params.hidden", "user_id"));
      TopQueriesRecorder latency = new TopQueriesRecorder(10, 5 * 60_000L, () -> NOW);
      for (int i = 0; i < 10 && !recorded; i++) {
        latency.record(1000, TopQueriesRecorder.windowStart(NOW, latency.windowMs()), null);
      }
      AtomicReference<QueryInsightsState> state =
          new AtomicReference<>(
              new QueryInsightsState(settings, Map.of(QueryInsightsSettings.LATENCY, latency)));
      listener =
          new QueryInsightsListener(
              state,
              (info, req, rb, now) ->
                  new RecordBuilder(settings, "node1").build(info, req, rb, now),
              () -> NOW);

      String json;
      if (body.equals("vector768")) {
        StringJoiner vector = new StringJoiner(",", "[", "]");
        for (int i = 0; i < DIMENSIONS; i++) {
          vector.add(Float.toString(((i * 37) % 1000) / 1000f - 0.5f));
        }
        json =
            "{\"query\":\"{!knn f=vector topK=10}"
                + vector
                + "\",\"fields\":[\"id\",\"score\"],"
                + "\"params\":{\"user_id\":\"u-12345\",\"client\":\"bench\"}}";
      } else {
        StringBuilder filters = new StringBuilder();
        for (int i = 0; filters.length() < 1750; i++) {
          filters.append(i == 0 ? "" : ",").append("\"category_s:cat").append(i).append('"');
        }
        json =
            "{\"query\":\"title:solr AND body:\\\"query insights\\\"\","
                + "\"filter\":["
                + filters
                + "],\"fields\":[\"id\",\"title\",\"score\"],\"limit\":10,"
                + "\"facet\":{\"categories\":{\"type\":\"terms\",\"field\":\"category_s\",\"limit\":20}},"
                + "\"params\":{\"user_id\":\"u-12345\",\"client\":\"bench\"}}";
      }
      ModifiableSolrParams params = new ModifiableSolrParams();
      params.set("json", json);
      params.set("wt", "json");
      req = new SolrQueryRequestBase(null, params) {};
      @SuppressWarnings("unchecked")
      Map<String, Object> parsed = (Map<String, Object>) ObjectBuilder.fromJSON(json);
      req.setJSON(parsed);
      rb = new ResponseBuilder(req, new SolrQueryResponse(), List.of());
      rb.setQuery(
          body.equals("vector768")
              ? new KnnFloatVectorQuery("vector", new float[DIMENSIONS], 10)
              : new TermQuery(new Term("title", "solr")));
      info =
          new SearchRequestInfo(
              "/select",
              "c1",
              "c1_shard1_replica_n1",
              null,
              null,
              NOW,
              5,
              null,
              10L,
              1,
              null,
              null,
              false);
    }
  }

  @Benchmark
  public Object capture(CaptureState s) {
    Object captured = s.listener.capture(s.info, s.req, null, s.rb);
    if (s.recorded != (captured != null)) {
      throw new IllegalStateException("recorded=" + s.recorded + " but captured=" + captured);
    }
    return captured;
  }
}
