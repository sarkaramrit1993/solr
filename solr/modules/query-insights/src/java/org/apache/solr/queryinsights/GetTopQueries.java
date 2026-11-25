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
import org.apache.solr.api.JerseyResource;
import org.apache.solr.client.api.endpoint.QueryInsightsApi;
import org.apache.solr.client.api.model.TopQueriesResponse;
import org.apache.solr.common.SolrException;
import org.apache.solr.jersey.PermissionName;

/**
 * Implementation of {@link QueryInsightsApi}.
 *
 * @lucene.experimental
 */
public class GetTopQueries extends JerseyResource implements QueryInsightsApi {
  private final QueryInsightsHandler.Recorders recorders;

  @Inject
  public GetTopQueries(QueryInsightsHandler.Recorders recorders) {
    this.recorders = recorders;
  }

  @Override
  @PermissionName(CONFIG_READ_PERM)
  public TopQueriesResponse getTopQueries(String type) {
    String requested = type == null ? QueryInsightsSettings.LATENCY : type;
    TopQueriesRecorder recorder = recorders.byType().get(requested);
    if (recorder == null) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "Unknown or disabled type '"
              + requested
              + "'; enabled types: "
              + recorders.byType().keySet());
    }
    TopQueriesResponse response = instantiateJerseyResponse(TopQueriesResponse.class);
    response.type = requested;
    response.topQueries = recorder.topQueries(TopQueriesRecorder.nowMs());
    return response;
  }
}
