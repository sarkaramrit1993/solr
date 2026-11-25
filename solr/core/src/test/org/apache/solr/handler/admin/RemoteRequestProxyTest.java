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

package org.apache.solr.handler.admin;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.impl.CloudSolrClient;
import org.apache.solr.client.solrj.request.GenericSolrRequest;
import org.apache.solr.client.solrj.request.SystemInfoRequest;
import org.apache.solr.client.solrj.response.SystemInfoResponse;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.params.MapSolrParams;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.handler.admin.proxy.RemoteRequestProxy;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

public class RemoteRequestProxyTest extends SolrCloudTestCase {
  private CloudSolrClient solrClient;

  @BeforeClass
  public static void setupCluster() throws Exception {
    System.setProperty("metricsEnabled", "true");
    configureCluster(2).addConfig("conf", configset("cloud-minimal")).configure();
  }

  @Before
  @Override
  public void setUp() throws Exception {
    super.setUp();
    solrClient = cluster.getSolrClient();
  }

  @Test
  public void proxySystemInfoHandlerAllNodes() throws IOException, SolrServerException {
    MapSolrParams params = new MapSolrParams(Map.of("nodes", "all"));

    SystemInfoRequest req = new SystemInfoRequest(params);
    SystemInfoResponse rsp = req.process(solrClient, null);
    NamedList<Object> nl = rsp.getResponse();
    assertEquals(3, nl.size());
    assertTrue(nl.getName(1).endsWith("_solr"));
    assertTrue(nl.getName(2).endsWith("_solr"));
    assertEquals("solrcloud", ((NamedList) nl.get(nl.getName(1))).get("mode"));
    assertEquals(nl.getName(2), ((NamedList) nl.get(nl.getName(2))).get("node"));
  }

  @Test(expected = SolrException.class)
  public void proxySystemInfoHandlerNonExistingNode() throws IOException, SolrServerException {
    MapSolrParams params = new MapSolrParams(Map.of("nodes", "example.com:1234_solr"));
    SystemInfoRequest req = new SystemInfoRequest(params);
    SystemInfoResponse rsp = req.process(solrClient, null);
  }

  @Test
  public void proxySystemInfoHandlerOneNode() {
    Set<String> nodes = solrClient.getClusterStateProvider().getLiveNodes();
    assertEquals(2, nodes.size());
    nodes.forEach(
        node -> {
          MapSolrParams params = new MapSolrParams(Map.of("nodes", node));
          SystemInfoRequest req = new SystemInfoRequest(params);
          try {
            SystemInfoResponse rsp = req.process(solrClient, null);
            NamedList<Object> nl = rsp.getResponse();
            assertEquals(2, nl.size());
            assertEquals("solrcloud", rsp.getMode());
            assertEquals(nl.getName(1), rsp.getNode());
          } catch (Exception e) {
            fail("Exception while proxying request to node " + node);
          }
        });
  }

  private static final String GONE_NODE = "gone.example.com:1234_solr";

  private static class SystemInfoProxy extends RemoteRequestProxy {
    private final boolean allNodes;
    final List<String> responded = new ArrayList<>();

    SystemInfoProxy(CoreContainer coreContainer, boolean allNodes) {
      super(coreContainer);
      this.allNodes = allNodes;
    }

    @Override
    public boolean shouldProxy() {
      return true;
    }

    @Override
    public Collection<String> getDestinationNodes() {
      Set<String> nodes = new TreeSet<>();
      if (allNodes) {
        nodes.addAll(validateNodeNames("all"));
      }
      nodes.add(GONE_NODE);
      return nodes;
    }

    @Override
    public SolrRequest<?> prepareProxiedRequest() {
      return new GenericSolrRequest(
          SolrRequest.METHOD.GET, "/admin/info/system", new ModifiableSolrParams());
    }

    @Override
    public void processProxiedResponse(String nodeName, NamedList<Object> proxiedResponse) {
      responded.add(nodeName);
    }
  }

  @Test
  public void allNodesSkipsNodeThatLeftAfterSnapshot() {
    var proxy = new SystemInfoProxy(cluster.getJettySolrRunner(0).getCoreContainer(), true);
    assertTrue(proxy.proxyRequest());
    assertEquals(List.of(GONE_NODE), proxy.getFailedNodes());
    assertEquals(2, proxy.responded.size());
  }

  @Test
  public void explicitNodeThatIsNotLiveStillFails() {
    var proxy = new SystemInfoProxy(cluster.getJettySolrRunner(0).getCoreContainer(), false);
    SolrException e = expectThrows(SolrException.class, proxy::proxyRequest);
    assertEquals(SolrException.ErrorCode.BAD_REQUEST.code, e.code());
  }
}
