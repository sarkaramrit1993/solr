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
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import org.apache.solr.client.api.model.TopQueriesResponse;
import org.apache.solr.client.api.model.TopQueryRecord;
import org.apache.solr.client.solrj.request.QueryInsightsApi;
import org.apache.solr.common.SolrException;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.handler.admin.proxy.V2SolrRequestBasedProxy;

/** Top queries fetched from the other nodes selected by the {@code nodes} parameter. */
record ClusterTopQueries(
    List<TopQueryRecord> records, List<String> failedNodes, boolean selfTargeted) {

  static ClusterTopQueries collect(
      CoreContainer coreContainer, String type, String nodes, String collection, String traceId) {
    String self = coreContainer.getZkController().getNodeName();
    var request = new QueryInsightsApi.GetTopQueries();
    request.setType(type);
    request.setNodes(nodes);
    request.setCollection(collection);
    request.setTraceId(traceId);
    List<TopQueryRecord> records = new ArrayList<>();
    boolean[] selfTargeted = new boolean[1];
    var proxy =
        new V2SolrRequestBasedProxy<TopQueriesResponse>(coreContainer, request) {
          @Override
          public Collection<String> getDestinationNodes() {
            Collection<String> requested = super.getDestinationNodes();
            if (requested.isEmpty()) {
              throw new SolrException(
                  SolrException.ErrorCode.BAD_REQUEST, "Parameter nodes has wrong format");
            }
            Set<String> targets = new LinkedHashSet<>(requested);
            selfTargeted[0] = targets.remove(self);
            return targets;
          }

          @Override
          protected void processTypedProxiedResponse(String nodeName, TopQueriesResponse remote) {
            if (remote.topQueries != null) {
              records.addAll(remote.topQueries);
            }
          }
        };
    proxy.proxyRequest();
    return new ClusterTopQueries(records, proxy.getFailedNodes(), selfTargeted[0]);
  }
}
