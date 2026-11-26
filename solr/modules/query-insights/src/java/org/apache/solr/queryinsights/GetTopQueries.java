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

import static org.apache.solr.security.PermissionNameProvider.Name.CONFIG_READ_PERM;

import jakarta.inject.Inject;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.solr.api.JerseyResource;
import org.apache.solr.client.api.endpoint.QueryInsightsApi;
import org.apache.solr.client.api.model.TopQueriesResponse;
import org.apache.solr.client.api.model.TopQueryRecord;
import org.apache.solr.common.SolrException;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.jersey.PermissionName;

/**
 * Implementation of {@link QueryInsightsApi}.
 *
 * @lucene.experimental
 */
public class GetTopQueries extends JerseyResource implements QueryInsightsApi {
  private final QueryInsightsHandler.Recorders recorders;
  private final CoreContainer coreContainer;

  @Inject
  public GetTopQueries(QueryInsightsHandler.Recorders recorders, CoreContainer coreContainer) {
    this.recorders = recorders;
    this.coreContainer = coreContainer;
  }

  @Override
  @PermissionName(CONFIG_READ_PERM)
  public TopQueriesResponse getTopQueries(
      String type, String nodes, String collection, String traceId) {
    String requested = type == null ? QueryInsightsSettings.LATENCY : type;
    Map<String, TopQueriesRecorder> byType = recorders.byType();
    TopQueriesRecorder recorder = byType.get(requested);
    if (recorder == null) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "Unknown or disabled type '" + requested + "'; enabled types: " + byType.keySet());
    }
    boolean clusterView = nodes != null && !nodes.isEmpty();
    if (clusterView && !coreContainer.isZooKeeperAware()) {
      throw new SolrException(SolrException.ErrorCode.BAD_REQUEST, "nodes requires SolrCloud");
    }
    TopQueriesResponse response = instantiateJerseyResponse(TopQueriesResponse.class);
    response.type = requested;
    List<TopQueryRecord> records = new ArrayList<>();
    if (clusterView) {
      ClusterTopQueries remote =
          ClusterTopQueries.collect(coreContainer, requested, nodes, collection, traceId);
      records.addAll(remote.records());
      response.failedNodes = remote.failedNodes();
      if (remote.selfTargeted()) {
        records.addAll(local(recorder, collection, traceId));
      }
    } else {
      records.addAll(local(recorder, collection, traceId));
    }
    response.topQueries = merge(records, requested, recorder.size(), recorder.windowMs());
    return response;
  }

  private static List<TopQueryRecord> local(
      TopQueriesRecorder recorder, String collection, String traceId) {
    return recorder.topQueries(TopQueriesRecorder.nowMs()).stream()
        .filter(r -> collection == null || collection.equals(r.collection))
        .filter(r -> traceId == null || traceId.equals(r.traceId))
        .toList();
  }

  static List<TopQueryRecord> merge(
      List<TopQueryRecord> records, String type, int size, long windowMs) {
    Comparator<TopQueryRecord> ranking =
        Comparator.comparingLong((TopQueryRecord r) -> value(r, type))
            .reversed()
            .thenComparingLong(r -> r.timestamp)
            .thenComparing(r -> r.node, Comparator.nullsFirst(Comparator.naturalOrder()));
    Map<Long, List<TopQueryRecord>> windows = new LinkedHashMap<>();
    for (TopQueryRecord r : records) {
      windows
          .computeIfAbsent(
              TopQueriesRecorder.windowStart(r.timestamp, windowMs), w -> new ArrayList<>())
          .add(r);
    }
    List<TopQueryRecord> merged = new ArrayList<>();
    for (List<TopQueryRecord> window : windows.values()) {
      window.sort(ranking);
      merged.addAll(window.subList(0, Math.min(size, window.size())));
    }
    merged.sort(ranking);
    return merged;
  }

  private static long value(TopQueryRecord r, String type) {
    if (QueryInsightsSettings.CPU.equals(type)) {
      return r.cpuTimeMs == null ? 0 : r.cpuTimeMs;
    }
    return r.latencyMs;
  }
}
