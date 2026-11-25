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
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.ByteVectorSimilarityQuery;
import org.apache.lucene.search.FloatVectorSimilarityQuery;
import org.apache.lucene.search.KnnByteVectorQuery;
import org.apache.lucene.search.KnnFloatVectorQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.solr.client.api.model.TopQueryRecord;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.core.RequestParams;
import org.apache.solr.handler.component.ResponseBuilder;
import org.apache.solr.handler.component.SearchRequestInfo;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.search.RankQuery;
import org.noggit.JSONUtil;
import org.noggit.ObjectBuilder;

/** Builds a {@link TopQueryRecord} for a search that made a top-N list. */
final class RecordBuilder {
  static final String REDACTED = "--REDACTED--";
  private static final String JSON_PARAM = "json";
  private static final int MAX_ERROR_LENGTH = 256;
  private static final String LTR_QUERY = "org.apache.solr.ltr.search.LTRQuery";

  private final QueryInsightsSettings settings;
  private final String nodeName;

  RecordBuilder(QueryInsightsSettings settings, String nodeName) {
    this.settings = settings;
    this.nodeName = nodeName;
  }

  TopQueryRecord build(
      SearchRequestInfo info, SolrQueryRequest req, ResponseBuilder rb, long nowMs) {
    TopQueryRecord record = new TopQueryRecord();
    record.timestamp = nowMs;
    record.node = nodeName;
    record.collection = collection(info);
    record.handler = info.handlerPath();
    String params = formatParams(req.getOriginalParams());
    if (params.length() > settings.maxParamsLength()) {
      int end = settings.maxParamsLength();
      int escape = params.lastIndexOf('%', end - 1);
      if (escape >= 0 && escape >= end - 2) {
        end = escape;
      } else if (Character.isLowSurrogate(params.charAt(end))) {
        end--;
      }
      record.params = settings.maxParamsLength() == 0 ? null : params.substring(0, end);
      record.paramsTruncated = true;
    } else {
      record.params = params;
    }
    if (info.partialResults()) {
      record.partialResults = true;
    }
    record.hits = info.hits();
    record.shards = info.shardCount();
    record.features = features(req, rb);
    record.user = info.user();
    record.traceId = info.traceId();
    if (info.failureType() != null) {
      record.error = error(info);
    }
    record.latencyMs = info.qTimeMs();
    record.cpuTimeMs = info.cpuTimeMs();
    return record;
  }

  static String collection(SearchRequestInfo info) {
    return info.collection() != null ? info.collection() : info.core();
  }

  private String error(SearchRequestInfo info) {
    if (!settings.hiddenParams().isEmpty() || settings.maxParamsLength() == 0) {
      return info.failureType();
    }
    String error =
        info.failureMessage() == null
            ? info.failureType()
            : info.failureType() + ": " + info.failureMessage();
    return error.length() > MAX_ERROR_LENGTH ? error.substring(0, MAX_ERROR_LENGTH) : error;
  }

  private String formatParams(SolrParams params) {
    ModifiableSolrParams copy = new ModifiableSolrParams(params);
    for (String name : settings.hiddenParams()) {
      String[] values = copy.getParams(name);
      if (values != null) {
        String[] redacted = new String[values.length];
        Arrays.fill(redacted, REDACTED);
        copy.set(name, redacted);
      }
    }
    if (!settings.hiddenParams().isEmpty()) {
      for (String name : List.copyOf(copy.getParameterNames())) {
        if (name.equals(JSON_PARAM) || name.startsWith(JSON_PARAM + ".")) {
          copy.set(
              name,
              Arrays.stream(copy.getParams(name))
                  .map(value -> redactJson(name, value))
                  .toArray(String[]::new));
        }
      }
    }
    return copy.toString();
  }

  private String redactJson(String name, String value) {
    if (value.equals(REDACTED)) {
      return value;
    }
    try {
      Object parsed = ObjectBuilder.fromJSONStrict(value);
      return redactKeys(parsed) ? JSONUtil.toJSON(parsed, -1) : value;
    } catch (Exception | StackOverflowError e) {
      return name.equals(JSON_PARAM) ? REDACTED : value;
    }
  }

  private boolean redactKeys(Object node) {
    boolean redacted = false;
    if (node instanceof Map<?, ?> map) {
      @SuppressWarnings("unchecked")
      Map<Object, Object> entries = (Map<Object, Object>) map;
      for (Map.Entry<Object, Object> entry : entries.entrySet()) {
        if (settings.hiddenParams().contains(String.valueOf(entry.getKey()))) {
          entry.setValue(REDACTED);
          redacted = true;
        } else {
          redacted |= redactKeys(entry.getValue());
        }
      }
    } else if (node instanceof List<?> list) {
      for (Object item : list) {
        redacted |= redactKeys(item);
      }
    }
    return redacted;
  }

  private static List<String> features(SolrQueryRequest req, ResponseBuilder rb) {
    List<String> features = new ArrayList<>();
    if (rb != null) {
      RankQuery rankQuery = rb.getRankQuery();
      if (rankQuery != null) {
        features.add("rerank");
        if (LTR_QUERY.equals(rankQuery.getClass().getName())) {
          features.add("ltr");
        }
      }
      if (usesKnn(rb)) {
        features.add("knn");
      }
      if (rb.grouping()) {
        features.add("grouping");
      }
      if (rb.doFacets) {
        features.add("facet");
      }
      Map<String, Object> json = req.getJSON();
      if (json != null && json.get("facet") != null) {
        features.add("jsonFacet");
      }
    }
    if (req.getParams().get(RequestParams.USEPARAM) != null) {
      features.add("paramset");
    }
    return features;
  }

  private static boolean usesKnn(ResponseBuilder rb) {
    List<Query> queries = new ArrayList<>();
    if (rb.getQuery() != null) {
      queries.add(rb.getQuery());
    }
    if (rb.getFilters() != null) {
      queries.addAll(rb.getFilters());
    }
    KnnVisitor visitor = new KnnVisitor();
    for (Query query : queries) {
      query.visit(visitor);
    }
    return visitor.found;
  }

  private static final class KnnVisitor extends QueryVisitor {
    boolean found;

    @Override
    public void visitLeaf(Query query) {
      if (query instanceof KnnFloatVectorQuery
          || query instanceof KnnByteVectorQuery
          || query instanceof FloatVectorSimilarityQuery
          || query instanceof ByteVectorSimilarityQuery) {
        found = true;
      }
    }

    @Override
    public QueryVisitor getSubVisitor(BooleanClause.Occur occur, Query parent) {
      return this;
    }
  }
}
