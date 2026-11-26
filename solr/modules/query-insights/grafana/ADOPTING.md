<!--
  Licensed to the Apache Software Foundation (ASF) under one or more
  contributor license agreements.  See the NOTICE file distributed with
  this work for additional information regarding copyright ownership.
  The ASF licenses this file to You under the Apache License, Version 2.0
  (the "License"); you may not use this file except in compliance with
  the License.  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->

Adopting Query Insights with Grafana
====================================

This kit adds a Grafana dashboard on top of the Query Insights module. It has three parts:

- Live: the current top queries of every node, read from the API.
- History: every closed window, read from Loki.
- Health: recorded counts, window maximums and lost searches, read from Prometheus.

Steps
-----
1. The module ships in the Solr distribution. Enable it as described in the Query Insights
   page of the reference guide.
2. Start Solr with the module loaded and the feature on:

   ```
   SOLR_MODULES=query-insights
   SOLR_QUERYINSIGHTS_ENABLED=true
   ```

3. Create a Solr user for Grafana with the `config-read` permission. The API needs it.
4. In Grafana, add three data sources: Infinity (base URL is a Solr node, basic auth with the user
   from step 3), Loki and Prometheus.
5. Import `query-insights.json` and map the three data sources when asked.

History panels
--------------
Set `SOLR_QUERYINSIGHTS_EXPORT_LOG_ENABLED=true`. Each closed window then writes one JSON line per
entry to the `org.apache.solr.queryinsights.export` logger. The default `log4j2.xml` writes it to
`solr_query_insights.log` in the Solr logs directory, not to `solr.log`. Run Promtail with
`loki-promtail.yml` (adjust the log path and Loki URL). It keeps the JSON payload of each line,
labels it `logger="org.apache.solr.queryinsights.export"`, and stamps it with its `windowStart`.

A window closes lazily, on the next search or API request after it ends. An idle node exports its last
window on its next request, or at shutdown, when the current window is exported before the node
stops, which can be hours after the window ended. Because Promtail stamps each line with its
`windowStart`, a late line still lands in its own window, and Loki must accept out-of-order lines
(the default since Loki 2.4). With `SOLR_QUERYINSIGHTS_SNAPSHOT_ENABLED=true`, a window exported at
shutdown is not exported again after the restart.

Exported lines contain the query parameters. Treat the Loki data like the Solr request log.

The history table reads up to 500 lines. With long queries (for example, vectors sent inline) a
response can pass Loki's default 4 MB gRPC message limit and the panel times out. Raise
`server.grpc_server_max_recv_msg_size` and `server.grpc_server_max_send_msg_size` in the Loki
config, or lower `SOLR_QUERYINSIGHTS_PARAMS_MAX_LENGTH`.

CPU ranking
-----------
CPU time needs `solr.log.cputime=true` (`SOLR_LOG_CPUTIME=true`). Without it the `cpu` ranking stays empty.

Health panels
-------------
Prometheus must scrape `/solr/admin/metrics` (or `/api/metrics` on Solr 10.1 and later), see
the monitoring-with-prometheus-and-grafana page of the reference guide. The panels use `solr_queryinsights_recorded_total`,
`solr_queryinsights_window_max` and `solr_search_listener_lost_total`.
