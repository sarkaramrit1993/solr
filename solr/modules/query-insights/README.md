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

Apache Solr Query Insights
==========================

Introduction
------------
This module keeps the slowest and most CPU-heavy searches seen by each node and returns them
from `GET /api/node/query-insights/top-queries`, which requires the `config-read` permission.

Getting Started
---------------
Add `query-insights` to `SOLR_MODULES` and set `SOLR_QUERYINSIGHTS_ENABLED=true`. CPU ranking
also needs `SOLR_LOG_CPUTIME=true`.

Set `SOLR_QUERYINSIGHTS_SNAPSHOT_ENABLED=true` to keep the rankings across a restart. They are written
to `query-insights-snapshot.json` in the Solr home on a clean shutdown. A crash writes nothing.
The file holds request parameters and user names. Solr discards it at start if it is too old, if the window length
changed, or if `params.hidden`, `params.max.length` or `collections.excluded` differ from the values it was written with.

Set `SOLR_QUERYINSIGHTS_EXPORT_LOG_ENABLED=true` to write each entry of a closed window as a JSON line to the
`org.apache.solr.queryinsights.export` logger. The default `log4j2.xml` sends it to `solr_query_insights.log` in the
Solr logs directory. The lines contain request parameters.

See the Solr Reference Guide page `query-insights.adoc` (Deployment Guide, Monitoring Solr) for settings, the API and its limits.
