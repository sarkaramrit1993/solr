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
package org.apache.solr.bench.search;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.solr.bench.BaseBenchState;
import org.apache.solr.bench.SolrBenchState;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.request.QueryRequest;
import org.apache.solr.client.solrj.request.SolrQuery;
import org.apache.solr.embedded.JettySolrRunner;
import org.apache.solr.handler.component.SearchRequestListener;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

/**
 * Measures the cost of the search request listener hook and of the query insights module: {@code
 * off} has no listener, {@code noop} adds an empty listener, {@code on} enables the module.
 */
@Fork(value = 3)
@Warmup(time = 5, iterations = 9)
@Measurement(time = 5, iterations = 9)
@Threads(value = 16)
public class QueryInsightsSearch {

  static final String COLLECTION = "c1";

  @State(Scope.Benchmark)
  public static class BenchState {

    @Param({"off", "noop", "on"})
    String mode;

    AtomicLong total = new AtomicLong();
    AtomicLong err = new AtomicLong();
    SolrBenchState solrState;

    QueryRequest q = new QueryRequest(new SolrQuery("q", "id:0"));

    @Setup(Level.Trial)
    public void setupTrial(SolrBenchState solrBenchState) throws Exception {
      solrState = solrBenchState;
      if (mode.equals("on")) {
        System.setProperty("solr.queryinsights.enabled", "true");
      }
      solrBenchState.setUseHttp1(true);
      solrBenchState.startSolr(1);
      solrBenchState.createCollection(COLLECTION, 1, 1);
      boolean expectListeners = mode.equals("on");
      for (JettySolrRunner jetty : solrBenchState.getJettySolrRunners()) {
        boolean hasListeners =
            jetty.getCoreContainer().getSearchRequestListenerManager().hasListeners();
        if (hasListeners != expectListeners) {
          throw new IllegalStateException(
              "mode="
                  + mode
                  + " but listeners registered="
                  + hasListeners
                  + ", module not loaded?");
        }
      }
      if (mode.equals("noop")) {
        SearchRequestListener noop = (info, captured) -> {};
        for (JettySolrRunner jetty : solrBenchState.getJettySolrRunners()) {
          jetty.getCoreContainer().getSearchRequestListenerManager().add(noop);
        }
      }
    }

    @Setup(Level.Iteration)
    public void setupIteration() {
      total = new AtomicLong();
      err = new AtomicLong();
    }

    @TearDown(Level.Iteration)
    public void teardownIteration() {
      long lost = 0;
      for (JettySolrRunner jetty : solrState.getJettySolrRunners()) {
        lost += jetty.getCoreContainer().getSearchRequestListenerManager().lost();
      }
      BaseBenchState.log(
          "mode=" + mode + " queries=" + total.get() + " errors=" + err.get() + " lost=" + lost);
    }
  }

  @Benchmark
  public Object query(BenchState benchState, SolrBenchState solrBenchState, Blackhole bh)
      throws IOException {
    try {
      return solrBenchState.client.request(benchState.q, COLLECTION);
    } catch (SolrServerException e) {
      bh.consume(e);
      benchState.err.getAndIncrement();
      return null;
    } finally {
      benchState.total.getAndIncrement();
    }
  }
}
