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

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.solr.api.JerseyResource;
import org.apache.solr.common.SolrException;
import org.apache.solr.handler.RequestHandlerBase;
import org.apache.solr.jersey.APIConfigProvider;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.security.AuthorizationContext;

/**
 * Container handler that exposes {@link GetTopQueries} at v2 only.
 *
 * @lucene.experimental
 */
public class QueryInsightsHandler extends RequestHandlerBase
    implements APIConfigProvider<QueryInsightsHandler.Recorders> {
  static final String PATH = "/admin/query-insights";

  /**
   * The enabled recorders, keyed by measurement type, as of the current state.
   *
   * @lucene.experimental
   */
  public record Recorders(AtomicReference<QueryInsightsState> state)
      implements APIConfigProvider.APIConfig {
    Map<String, TopQueriesRecorder> byType() {
      return state.get().recorders();
    }
  }

  private final Recorders recorders;

  QueryInsightsHandler(AtomicReference<QueryInsightsState> state) {
    this.recorders = new Recorders(state);
  }

  @Override
  public void handleRequestBody(SolrQueryRequest req, SolrQueryResponse rsp) {
    throw new SolrException(
        SolrException.ErrorCode.BAD_REQUEST, "Use GET /api/node/query-insights/top-queries");
  }

  @Override
  public String getDescription() {
    return "Query Insights";
  }

  @Override
  public Category getCategory() {
    return Category.ADMIN;
  }

  @Override
  public Name getPermissionName(AuthorizationContext request) {
    return Name.CONFIG_READ_PERM;
  }

  @Override
  public Boolean registerV1() {
    return Boolean.FALSE;
  }

  @Override
  public Boolean registerV2() {
    return Boolean.TRUE;
  }

  @Override
  public Collection<Class<? extends JerseyResource>> getJerseyResources() {
    return List.of(GetTopQueries.class);
  }

  @Override
  public Recorders provide() {
    return recorders;
  }

  @Override
  public Class<Recorders> getConfigClass() {
    return Recorders.class;
  }
}
