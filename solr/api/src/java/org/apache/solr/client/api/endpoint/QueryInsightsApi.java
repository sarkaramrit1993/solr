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
package org.apache.solr.client.api.endpoint;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.QueryParam;
import org.apache.solr.client.api.model.TopQueriesResponse;

/**
 * V2 API for the slowest and most CPU-heavy searches recorded on the receiving node, or merged
 * across nodes.
 *
 * @lucene.experimental
 */
@Path("/node/query-insights")
public interface QueryInsightsApi {
  @GET
  @Path("/top-queries")
  @Operation(
      summary = "List the top searches on the receiving node by latency or CPU time.",
      tags = {"query-insights"})
  TopQueriesResponse getTopQueries(
      @Parameter(
              schema =
                  @Schema(
                      description = "The measurement to rank by; defaults to 'latency'.",
                      allowableValues = {"latency", "cpu"}))
          @QueryParam("type")
          String type,
      @Parameter(
              description =
                  "SolrCloud only. A comma-separated list of node names, or 'all', to merge the"
                      + " results of those nodes. Nodes that do not respond are listed in"
                      + " 'failedNodes'.")
          @QueryParam("nodes")
          String nodes,
      @Parameter(description = "Only searches on this collection, matched exactly.")
          @QueryParam("collection")
          String collection,
      @Parameter(description = "Only searches with this trace id, matched exactly.")
          @QueryParam("traceId")
          String traceId);
}
